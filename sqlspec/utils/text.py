"""Text processing utilities for SQLSpec.

Provides functions for string manipulation including case conversion,
slugification, and SQL identifier quoting and normalization.
"""

import re
import unicodedata
from functools import lru_cache
from importlib.machinery import EXTENSION_SUFFIXES
from typing import TYPE_CHECKING, Final

from mypy_extensions import i32, i64, u8

from sqlspec.exceptions import AmbiguousIdentifierError

if TYPE_CHECKING:
    from collections.abc import Iterable

    from librt.strings import StringWriter
    from librt.vecs import append as _vec_append
    from librt.vecs import vec

try:
    from librt.strings import StringWriter
    from librt.vecs import append as _vec_append
    from librt.vecs import vec

    _HAS_LIBRT_TEXT = True
except ImportError:
    _HAS_LIBRT_TEXT = False

__all__ = (
    "camelize",
    "kebabize",
    "normalize_identifier",
    "pascalize",
    "quote_backtick_identifier",
    "quote_identifier",
    "resolve_catalog_identifier",
    "sanitize_single_line",
    "slugify",
    "snake_case",
    "split_qualified_identifier",
)


_SLUGIFY_REMOVE_NON_ALPHANUMERIC: Final = re.compile(r"[^\w]+", re.UNICODE)
_SLUGIFY_ASCII_REMOVE_NON_ALPHANUMERIC: Final = re.compile(r"[^a-z0-9_]+")
_SLUGIFY_HYPHEN_COLLAPSE: Final = re.compile(r"-+")

_SNAKE_CASE_LOWER_OR_DIGIT_TO_UPPER: Final = re.compile(r"(?<=[a-z0-9])(?=[A-Z])", re.UNICODE)
_SNAKE_CASE_UPPER_TO_UPPER_LOWER: Final = re.compile(r"(?<=[A-Z])(?=[A-Z][a-z])", re.UNICODE)
_SNAKE_CASE_ASCII_LOWER_OR_DIGIT_TO_UPPER: Final = re.compile(r"(?<=[a-z0-9])(?=[A-Z])", re.ASCII)
_SNAKE_CASE_ASCII_UPPER_TO_UPPER_LOWER: Final = re.compile(r"(?<=[A-Z])(?=[A-Z][a-z])", re.ASCII)
_SNAKE_CASE_HYPHEN_SPACE: Final = re.compile(r"[.\s@-]+", re.UNICODE)
_SNAKE_CASE_REMOVE_NON_WORD: Final = re.compile(r"[^\w]+", re.UNICODE)
_SNAKE_CASE_MULTIPLE_UNDERSCORES: Final = re.compile(r"__+", re.UNICODE)
_ORD_UNDERSCORE: Final[int] = 95
_SNAKE_CASE_ASCII_CLEAN_TRANS: Final[dict[int, str | None]] = str.maketrans({
    chr(code): (
        "_"
        if chr(code) in ".-@ \t\n\v\f\r\x1c\x1d\x1e\x1f"
        else (chr(code) if chr(code).isalnum() or code == _ORD_UNDERSCORE else None)
    )
    for code in range(128)
})
_MIN_QUOTED_IDENTIFIER_LENGTH: Final[int] = 2
_ORD_A_UPPER: Final[int] = 65
_ORD_Z_UPPER: Final[int] = 90
_ORD_A_LOWER: Final[int] = 97
_ORD_Z_LOWER: Final[int] = 122
_ORD_ZERO: Final[int] = 48
_ORD_NINE: Final[int] = 57
_ORD_AT: Final[int] = 64
_ASCII_CASE_OFFSET: Final[int] = 32
_ASCII_LOW_MASK_LIMIT: Final[int] = 63
_ASCII_SEP_LOW_MASK: Final[int] = (
    (1 << 9)
    | (1 << 10)
    | (1 << 11)
    | (1 << 12)
    | (1 << 13)
    | (1 << 28)
    | (1 << 29)
    | (1 << 30)
    | (1 << 31)
    | (1 << 32)
    | (1 << 45)
    | (1 << 46)
)
_LOWER_FOLDING_DIALECTS: Final[frozenset[str]] = frozenset({"postgres", "postgresql", "cockroach", "cockroachdb"})
_UPPER_FOLDING_DIALECTS: Final[frozenset[str]] = frozenset({"snowflake", "sf"})
_UPPER_IF_LOWER_DIALECTS: Final[frozenset[str]] = frozenset({"oracle", "db2"})
_USE_NATIVE_SCAN: bool = (__file__ or "").endswith(tuple(EXTENSION_SUFFIXES))


def sanitize_single_line(value: str, *, max_length: int, pattern: "re.Pattern[str]") -> str:
    """Return the trimmed first line of ``value`` when it fully matches ``pattern``.

    Text after the first carriage return or line feed is discarded, surrounding
    whitespace is removed, and the result is cut to ``max_length`` characters
    before matching.

    Args:
        value: Raw text, such as an HTTP header value.
        max_length: Maximum number of characters kept.
        pattern: Pattern that the whole kept value must match.

    Returns:
        The sanitized value, or an empty string when it does not match ``pattern``.
    """
    first_line = value.split("\r", 1)[0].split("\n", 1)[0]
    candidate = first_line.strip()[:max_length]
    if pattern.fullmatch(candidate) is None:
        return ""
    return candidate


def slugify(value: str, allow_unicode: bool = False, separator: str | None = None) -> str:
    """Convert a string to a URL-friendly slug.

    Args:
        value: The string to slugify
        allow_unicode: Allow unicode characters in slug.
        separator: Separator character for word boundaries. Defaults to "-".

    Returns:
        A slugified string.
    """
    is_ascii = False
    if allow_unicode:
        value = unicodedata.normalize("NFKC", value)
    elif value.isascii():
        is_ascii = True
    else:
        value = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii")
        is_ascii = True
    value = value.lower().strip()
    sep = separator if separator is not None else "-"
    non_alnum = _SLUGIFY_ASCII_REMOVE_NON_ALPHANUMERIC if is_ascii else _SLUGIFY_REMOVE_NON_ALPHANUMERIC
    if not sep:
        return non_alnum.sub("", value)
    value = non_alnum.sub(sep, value)
    if sep == "-":
        value = value.strip("-")
        return _SLUGIFY_HYPHEN_COLLAPSE.sub("-", value) if "--" in value else value
    if len(sep) == 1:
        value = value.strip(sep)
        double_sep = sep + sep
        if double_sep not in value:
            return value
        _, collapse_pattern = _slugify_separator_patterns(sep)
        return collapse_pattern.sub(sep, value)
    strip_pattern, collapse_pattern = _slugify_separator_patterns(sep)
    value = strip_pattern.sub("", value)
    return collapse_pattern.sub(sep, value)


@lru_cache(maxsize=1024)
def camelize(string: str) -> str:
    """Convert a string to camel case.

    Args:
        string: The string to convert.

    Returns:
        The converted string.
    """
    return "".join(word if index == 0 else word.capitalize() for index, word in enumerate(string.split("_")))


@lru_cache(maxsize=1024)
def kebabize(string: str) -> str:
    """Convert a string to kebab-case.

    Args:
        string: The string to convert.

    Returns:
        The kebab-case version of the string.
    """
    return "-".join(word.lower() for word in string.split("_") if word)


@lru_cache(maxsize=1024)
def pascalize(string: str) -> str:
    """Convert a string to PascalCase.

    Args:
        string: The string to convert.

    Returns:
        The PascalCase version of the string.
    """
    return "".join(word.capitalize() for word in string.split("_") if word)


@lru_cache(maxsize=1024)
def snake_case(string: str) -> str:
    """Convert a string to snake_case.

    Args:
        string: The string to convert.

    Returns:
        The snake_case version of the string.
    """
    if not string:
        return ""
    if string.isascii():
        return _snake_case_ascii_native(string) if _USE_NATIVE_SCAN else _snake_case_ascii_regex(string)
    s = _SNAKE_CASE_HYPHEN_SPACE.sub("_", string)
    s = _SNAKE_CASE_REMOVE_NON_WORD.sub("", s)
    s = _SNAKE_CASE_LOWER_OR_DIGIT_TO_UPPER.sub("_", s)
    s = _SNAKE_CASE_UPPER_TO_UPPER_LOWER.sub("_", s)
    s = s.lower()
    s = s.strip("_")
    return _SNAKE_CASE_MULTIPLE_UNDERSCORES.sub("_", s)


def quote_identifier(identifier: str) -> str:
    """Quote a SQL identifier with double-quote escaping.

    Wraps the value in double quotes and escapes any embedded double quote
    per the SQL standard (``"`` -> ``""``). Used to safely interpolate
    identifier-shaped values (schemas, tables, columns) into SQL where
    bind parameters are not allowed (DDL identifiers, ``SET`` commands).

    Dialect-aware case-folding is handled by ``normalize_identifier``.

    Args:
        identifier: SQL identifier (schema, table, column, ...).

    Returns:
        Double-quoted, escape-safe identifier.
    """
    return '"' + identifier.replace('"', '""') + '"'


def normalize_identifier(identifier: str, dialect: str) -> str:
    """Normalize an identifier-shaped value for dialect metadata lookups.

    Args:
        identifier: SQL identifier supplied by the caller.
        dialect: SQL dialect name.

    Returns:
        Identifier in the form expected by the dialect's metadata tables.
    """
    value = identifier.strip()
    value_length = len(value)
    if value_length >= _MIN_QUOTED_IDENTIFIER_LENGTH and value[0] == value[-1] == '"':
        return value[1:-1].replace('""', '"')
    if value_length >= _MIN_QUOTED_IDENTIFIER_LENGTH and value[0] == value[-1] == "`":
        return value[1:-1].replace("``", "`")
    if value_length >= _MIN_QUOTED_IDENTIFIER_LENGTH and value[0] == "[" and value[-1] == "]":
        return value[1:-1].replace("]]", "]")

    normalized_dialect = dialect.lower().replace("-", "_")
    if normalized_dialect in _LOWER_FOLDING_DIALECTS:
        return value.lower()
    if normalized_dialect in _UPPER_FOLDING_DIALECTS:
        return value.upper()
    if normalized_dialect in _UPPER_IF_LOWER_DIALECTS and value.islower():
        return value.upper()
    return value


def split_qualified_identifier(
    identifier: str, *, quote_chars: str = '"`', allow_bracket_quotes: bool = True
) -> tuple[str, ...]:
    """Split a qualified SQL identifier on dots outside quoted parts.

    Args:
        identifier: SQL identifier or qualified identifier.
        quote_chars: Quote characters to treat as identifier delimiters.
        allow_bracket_quotes: Treat SQL Server ``[...]`` as identifier quotes.

    Returns:
        Identifier parts with outer identifier quotes removed and embedded quote
        escapes normalized.
    """
    cleaned = identifier.strip()
    if not cleaned:
        return ()

    has_quote = (allow_bracket_quotes and "[" in cleaned) or any(q in cleaned for q in quote_chars)
    if not has_quote:
        if "." not in cleaned:
            return (cleaned,)
        return tuple(part for raw in cleaned.split(".") if (part := raw.strip()))

    parts: list[str] = []
    chars: list[str] = []
    has_non_ws = False
    quote_end = ""
    quote_start = ""
    index = 0
    length = len(cleaned)
    while index < length:
        char = cleaned[index]
        if quote_end:
            if char == quote_end:
                if index + 1 < length and cleaned[index + 1] == quote_end:
                    chars.append(quote_end)
                    has_non_ws = True
                    index += 2
                    continue
                quote_end = ""
                quote_start = ""
                index += 1
                continue
            chars.append(char)
            if not has_non_ws and not char.isspace():
                has_non_ws = True
            index += 1
            continue

        if not has_non_ws:
            if allow_bracket_quotes and char == "[":
                chars.clear()
                quote_start = char
                quote_end = "]"
                index += 1
                continue
            if char in quote_chars:
                chars.clear()
                quote_start = char
                quote_end = char
                index += 1
                continue
        if char == ".":
            if has_non_ws:
                part = "".join(chars).strip()
                if part:
                    parts.append(part)
            chars.clear()
            has_non_ws = False
            index += 1
            continue
        chars.append(char)
        if not has_non_ws and not char.isspace():
            has_non_ws = True
        index += 1

    if quote_end:
        chars.insert(0, quote_start)
        has_non_ws = True
    if has_non_ws:
        part = "".join(chars).strip()
        if part:
            parts.append(part)
    return tuple(parts)


def quote_backtick_identifier(identifier: str) -> str:
    """Quote a SQL identifier with backtick escaping (MySQL family).

    Wraps the value in backticks and escapes any embedded backtick by
    doubling it, so each backtick becomes two. Used by MySQL-family adapters
    (asyncmy, aiomysql, mysqlconnector, pymysql) where the backtick is
    the dialect's identifier delimiter.

    Args:
        identifier: SQL identifier (schema, table, column, ...).

    Returns:
        Backtick-quoted, escape-safe identifier.
    """
    return "`" + identifier.replace("`", "``") + "`"


def resolve_catalog_identifier(requested: str, candidates: "Iterable[str]") -> "str | None":
    """Resolve a requested identifier against catalog names.

    An exact match wins. Otherwise a single case-insensitive match is returned.

    Args:
        requested: Identifier to look up.
        candidates: Names reported by the catalog.

    Returns:
        The matching catalog name, or ``None`` when nothing matches.

    Raises:
        AmbiguousIdentifierError: If there is no exact match and several names match case-insensitively.
    """
    names = list(dict.fromkeys(candidates))
    if requested in names:
        return requested
    folded = requested.casefold()
    matches = [name for name in names if name.casefold() == folded]
    if not matches:
        return None
    if len(matches) == 1:
        return matches[0]
    msg = (
        f"Identifier {requested!r} has no exact catalog match and matches {sorted(matches)!r} case-insensitively; "
        "use the exact quoted name"
    )
    raise AmbiguousIdentifierError(msg)


@lru_cache(maxsize=64)
def _slugify_separator_patterns(separator: str) -> "tuple[re.Pattern[str], re.Pattern[str]]":
    """Return cached strip and collapse regexes for a custom slugify separator."""
    escaped_separator = re.escape(separator)
    return (re.compile(rf"^{escaped_separator}+|{escaped_separator}+$"), re.compile(rf"{escaped_separator}+"))


def _snake_case_ascii_native(string: str) -> str:
    """Convert an ASCII string to snake_case using an unboxed index loop."""
    if _HAS_LIBRT_TEXT:
        return _snake_case_ascii_librt(string)
    return _snake_case_ascii_bytearray(string)


def _snake_case_ascii_librt(string: str) -> str:
    """Encode ASCII text to snake_case using ``librt.vecs.vec[u8]`` and ``librt.strings.StringWriter``."""
    length: i64 = len(string)
    cleaned: vec[u8] = vec[u8]()
    idx: i64 = 0
    while idx < length:
        code: i64 = ord(string[idx])
        if (
            (_ORD_A_UPPER <= code <= _ORD_Z_UPPER)
            or (_ORD_A_LOWER <= code <= _ORD_Z_LOWER)
            or (_ORD_ZERO <= code <= _ORD_NINE)
            or code == _ORD_UNDERSCORE
        ):
            cleaned = _vec_append(cleaned, u8(code))
        elif code == _ORD_AT or (code < _ASCII_LOW_MASK_LIMIT and ((_ASCII_SEP_LOW_MASK >> code) & 1) != 0):
            cleaned = _vec_append(cleaned, u8(_ORD_UNDERSCORE))
        idx += 1

    cleaned_len: i64 = len(cleaned)
    if cleaned_len == 0:
        return ""
    writer = StringWriter()
    prev_was_underscore = True
    idx = 0
    while idx < cleaned_len:
        ch: u8 = cleaned[idx]
        if ch == _ORD_UNDERSCORE:
            if not prev_was_underscore:
                writer.append(_ORD_UNDERSCORE)
                prev_was_underscore = True
            idx += 1
            continue
        if _ORD_A_UPPER <= ch <= _ORD_Z_UPPER:
            if idx > 0 and not prev_was_underscore:
                prev_code: u8 = cleaned[idx - 1]
                if (_ORD_A_LOWER <= prev_code <= _ORD_Z_LOWER) or (_ORD_ZERO <= prev_code <= _ORD_NINE):
                    writer.append(_ORD_UNDERSCORE)
                elif (_ORD_A_UPPER <= prev_code <= _ORD_Z_UPPER) and idx + 1 < cleaned_len:
                    next_code: u8 = cleaned[idx + 1]
                    if _ORD_A_LOWER <= next_code <= _ORD_Z_LOWER:
                        writer.append(_ORD_UNDERSCORE)
            writer.append(i32(ch) + _ASCII_CASE_OFFSET)
            prev_was_underscore = False
        else:
            writer.append(i32(ch))
            prev_was_underscore = False
        idx += 1

    result = writer.getvalue()
    if result.endswith("_"):
        return result[:-1]
    return result


def _snake_case_ascii_bytearray(string: str) -> str:
    """Encode ASCII text to snake_case using pure-Python ``bytearray`` buffers."""
    length: i64 = len(string)
    cleaned = bytearray()
    idx: i64 = 0
    while idx < length:
        code: i64 = ord(string[idx])
        if (
            (_ORD_A_UPPER <= code <= _ORD_Z_UPPER)
            or (_ORD_A_LOWER <= code <= _ORD_Z_LOWER)
            or (_ORD_ZERO <= code <= _ORD_NINE)
            or code == _ORD_UNDERSCORE
        ):
            cleaned.append(code)
        elif code == _ORD_AT or (code < _ASCII_LOW_MASK_LIMIT and ((_ASCII_SEP_LOW_MASK >> code) & 1) != 0):
            cleaned.append(_ORD_UNDERSCORE)
        idx += 1

    cleaned_len: i64 = len(cleaned)
    if cleaned_len == 0:
        return ""
    out = bytearray()
    prev_was_underscore = True
    idx = 0
    while idx < cleaned_len:
        ch: i64 = cleaned[idx]
        if ch == _ORD_UNDERSCORE:
            if not prev_was_underscore:
                out.append(_ORD_UNDERSCORE)
                prev_was_underscore = True
            idx += 1
            continue
        if _ORD_A_UPPER <= ch <= _ORD_Z_UPPER:
            if idx > 0 and not prev_was_underscore:
                prev_code: i64 = cleaned[idx - 1]
                if (_ORD_A_LOWER <= prev_code <= _ORD_Z_LOWER) or (_ORD_ZERO <= prev_code <= _ORD_NINE):
                    out.append(_ORD_UNDERSCORE)
                elif (_ORD_A_UPPER <= prev_code <= _ORD_Z_UPPER) and idx + 1 < cleaned_len:
                    next_code: i64 = cleaned[idx + 1]
                    if _ORD_A_LOWER <= next_code <= _ORD_Z_LOWER:
                        out.append(_ORD_UNDERSCORE)
            out.append(ch + _ASCII_CASE_OFFSET)
            prev_was_underscore = False
        else:
            out.append(ch)
            prev_was_underscore = False
        idx += 1

    if out and out[-1] == _ORD_UNDERSCORE:
        out.pop()
    return out.decode("ascii")


def _snake_case_ascii_regex(string: str) -> str:
    """Convert an ASCII string to snake_case using translation and ASCII regexes."""
    cleaned = string.translate(_SNAKE_CASE_ASCII_CLEAN_TRANS)
    if not cleaned:
        return ""
    if not cleaned.islower():
        cleaned = _SNAKE_CASE_ASCII_LOWER_OR_DIGIT_TO_UPPER.sub("_", cleaned)
        cleaned = _SNAKE_CASE_ASCII_UPPER_TO_UPPER_LOWER.sub("_", cleaned)
        cleaned = cleaned.lower()
    cleaned = cleaned.strip("_")
    return _SNAKE_CASE_MULTIPLE_UNDERSCORES.sub("_", cleaned) if "__" in cleaned else cleaned
