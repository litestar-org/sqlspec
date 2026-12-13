"""Content-only migration checksum calculation and backward-compatible matching.

Normalizes SQL and Python migration files by separating executable upgrade and
downgrade sections, stripping plain comments and formatting noise, and keeping
directives, optimizer hints, and MySQL executable comments intact.
"""

import ast
import hashlib
import hmac
import io
import re
import tokenize
from collections.abc import Callable
from typing import TYPE_CHECKING, Final, Literal, NamedTuple

from sqlspec.core.splitter import Token, TokenType, tokenize_sql_script
from sqlspec.loader import INCLUDE_MARKER_PATTERN, SLOT_MARKER_PATTERN, _section_markers

if TYPE_CHECKING:
    from librt.strings import StringWriter

try:
    from librt.strings import StringWriter

    _HAS_LIBRT_STRINGS = True
except ImportError:
    _HAS_LIBRT_STRINGS = False

__all__ = (
    "AuditDirection",
    "ChecksumFormat",
    "ChecksumMatch",
    "DriftSection",
    "MigrationChecksums",
    "canonicalize_python_sections",
    "canonicalize_sql_sections",
    "match_migration_checksums",
)

ChecksumFormat = Literal["content", "marker", "legacy", "mismatch"]
DriftSection = Literal["upgrade", "downgrade", "both", "unknown"]
AuditDirection = Literal["upgrade", "downgrade", "both"]

_MD5_HEX_LENGTH: Final[int] = 32
_GENERIC_DIALECTS: Final[frozenset[str]] = frozenset({"", "generic", "unknown"})
_UP_DIGEST_PREFIX: Final[str] = "sqlspec:v2:up\n"
_DOWN_DIGEST_PREFIX: Final[str] = "sqlspec:v2:down\n"

_OWN_MIGRATE_HEADER_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"^[ \t]*--[ \t]*name:[ \t]*migrate-(?P<version>[\w-]+)-(?P<direction>up|down)[ \t\r]*$", re.IGNORECASE
)

_KEEP_LINE_DIRECTIVE_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"^[ \t]*--[ \t]*(?:name|fragment|dialect|param|slot|transactional|schema|squashed[ \t]+from)[ \t]*:", re.IGNORECASE
)

_CHECKSUM_HEADER_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"^(?:(?P<name>(?P<name_prefix>(?i:--[ \t]*name:[ \t]*migrate-))(?P<version>[\w-]+)-(?P<direction>(?i:up|down)))"
    r"|(?P<sql_version>(?i:--[ \t]*version:)[ \t]*)(?P<sql_version_value>[A-Za-z0-9_.]*)"
    r"|(?P<py_version>Version:[ \t]*)(?P<py_version_value>[A-Za-z0-9_.]+))(?P<trailing>\s*)$",
    re.MULTILINE,
)

_PUNCTUATION_NO_SPACE: Final[frozenset[str]] = frozenset({"(", ")", ","})
_QUOTED_TOKEN_TYPES: Final[frozenset[TokenType]] = frozenset({TokenType.STRING_LITERAL, TokenType.QUOTED_IDENTIFIER})
_DOWN_FUNCTION_NAMES: Final[frozenset[str]] = frozenset({"down", "migrate_down"})


class MigrationChecksums(NamedTuple):
    """Independent SHA-256 digests for a migration file's upgrade and downgrade sections."""

    up: str
    down: str | None

    @classmethod
    def from_content(cls, content: str, *, suffix: str = ".sql", dialect: str | None = None) -> "MigrationChecksums":
        """Compute content-only upgrade and downgrade SHA-256 digests for a migration file.

        Args:
            content: Raw UTF-8 migration file text.
            suffix: File suffix (``.sql`` or ``.py``).
            dialect: Optional SQL dialect for SQL tokenization.

        Returns:
            ``MigrationChecksums`` containing the upgrade digest and optional downgrade digest.
        """
        if suffix.lower() == ".py":
            canonical_up, canonical_down = canonicalize_python_sections(content)
        else:
            canonical_up, canonical_down = canonicalize_sql_sections(content, dialect=dialect)
        up_digest = hashlib.sha256((_UP_DIGEST_PREFIX + canonical_up).encode("utf-8")).hexdigest()
        down_digest = (
            hashlib.sha256((_DOWN_DIGEST_PREFIX + canonical_down).encode("utf-8")).hexdigest()
            if canonical_down is not None
            else None
        )
        return cls(up=up_digest, down=down_digest)


class ChecksumMatch(NamedTuple):
    """Result of comparing recorded migration checksums against current file content."""

    matched: bool
    format: ChecksumFormat
    needs_upgrade: bool
    drift_section: DriftSection | None
    current: MigrationChecksums

    def blocks(self, direction: AuditDirection) -> bool:
        """Return whether a mismatch blocks execution in ``direction``.

        Args:
            direction: Execution direction (``"upgrade"``, ``"downgrade"``, or ``"both"``).

        Returns:
            True when the drift affects the requested direction.
        """
        if self.matched:
            return False
        if direction == "both" or self.drift_section in {"both", "unknown"}:
            return True
        return self.drift_section == direction


def canonicalize_sql_sections(content: str, *, dialect: str | None = None) -> tuple[str, str | None]:
    """Split a SQL migration into canonical upgrade and downgrade content strings.

    Section boundaries reuse ``sqlspec.loader._section_markers`` so the checksum sees the same
    up and down sections that the loader runs. Own-version ``-- name: migrate-<version>-up`` and
    ``-- name: migrate-<version>-down`` headers are canonicalized so ``fix`` renames keep digests
    stable, while all other ``-- name:`` and ``-- fragment:`` markers remain verbatim.

    Args:
        content: Raw SQL migration text.
        dialect: Optional SQL dialect passed to the statement splitter tokenizer.

    Returns:
        Tuple of ``(canonical_up, canonical_down)`` where ``canonical_down`` is ``None`` when
        no executable downgrade content is present.
    """
    normalized_content = content.replace("\r\n", "\n").replace("\r", "\n") if "\r" in content else content
    markers = _section_markers(normalized_content)
    own_version = _detect_own_version(markers)

    up_parts: list[str] = []
    down_parts: list[str] = []

    if not markers:
        up_parts.append(normalized_content)
    else:
        if markers[0].start() > 0:
            up_parts.append(normalized_content[: markers[0].start()])
        for index, marker in enumerate(markers):
            next_start = markers[index + 1].start() if index + 1 < len(markers) else len(normalized_content)
            own_match = _OWN_MIGRATE_HEADER_PATTERN.match(marker.group(0))
            if own_match is not None and own_version is not None and own_match.group("version") == own_version:
                body = normalized_content[marker.end() : next_start]
                if own_match.group("direction").lower() == "down":
                    down_parts.append(body)
                else:
                    up_parts.append("-- name:up\n" + body)
            else:
                up_parts.append(normalized_content[marker.start() : next_start])

    up_text = up_parts[0] if len(up_parts) == 1 else "\n".join(up_parts)
    canonical_up = _canonicalize_sql_fragment(up_text, dialect=dialect)
    canonical_down: str | None = None
    if down_parts:
        down_text = down_parts[0] if len(down_parts) == 1 else "\n".join(down_parts)
        rendered_down = _canonicalize_sql_fragment(down_text, dialect=dialect)
        if rendered_down:
            canonical_down = rendered_down
    return canonical_up, canonical_down


def canonicalize_python_sections(content: str) -> tuple[str, str | None]:
    """Split a Python migration into canonical upgrade and downgrade content strings.

    Strips comments, blank lines, trailing whitespace, and whole-line docstrings while preserving
    executable indentation and intra-line spacing. Any ``Squashed from:`` directive in the module
    docstring is retained in the upgrade section so edits to squash metadata remain visible.
    Top-level ``down`` and ``migrate_down`` functions form the downgrade section. Files that fail
    to parse are returned verbatim as the upgrade section.

    Args:
        content: Raw Python migration source text.

    Returns:
        Tuple of ``(canonical_up, canonical_down)`` where ``canonical_down`` is ``None`` when no
        downgrade function is defined.
    """
    normalized_content = content.replace("\r\n", "\n").replace("\r", "\n") if "\r" in content else content
    try:
        tree = ast.parse(normalized_content)
    except SyntaxError:
        return normalized_content, None

    raw_lines = normalized_content.split("\n")
    docstring_lines = _collect_docstring_lines(tree, raw_lines)
    down_lines = _collect_down_function_lines(tree)
    replaces_directive = _extract_python_docstring_replaces(tree)

    comment_spans: dict[int, list[tuple[int, int]]] = {}
    if "#" in normalized_content:
        try:
            for tok in tokenize.generate_tokens(io.StringIO(normalized_content).readline):
                if tok.type == tokenize.COMMENT:
                    comment_spans.setdefault(tok.start[0], []).append((tok.start[1], tok.end[1]))
        except (tokenize.TokenError, IndentationError):
            return normalized_content, None

    if _HAS_LIBRT_STRINGS:
        return _assemble_python_sections_writer(
            raw_lines, docstring_lines, down_lines, replaces_directive, comment_spans
        )
    return _assemble_python_sections_list(raw_lines, docstring_lines, down_lines, replaces_directive, comment_spans)


def match_migration_checksums(
    content: str,
    recorded_checksum: str,
    recorded_down_checksum: str | None = None,
    *,
    suffix: str = ".sql",
    dialect: str | None = None,
    previous_version: str | None = None,
) -> ChecksumMatch:
    """Compare recorded tracking-table checksums against current migration file content.

    Checks the content-only digests first. When ``recorded_down_checksum`` is ``None`` and the
    content-only upgrade digest does not match, falls back to historical full-file SHA-256 and MD5
    forms so existing deployments upgrade their tracking rows seamlessly without false drift.

    Args:
        content: Current migration file text on disk.
        recorded_checksum: Stored ``ddl_migrations.checksum`` digest.
        recorded_down_checksum: Stored ``ddl_migrations.down_checksum`` digest, or ``None``.
        suffix: Migration file suffix (``.sql`` or ``.py``).
        dialect: Optional SQL dialect for SQL canonicalization.
        previous_version: Prior version string when reconciling a renamed migration against an
            older MD5 digest that retained header version numbers.

    Returns:
        ``ChecksumMatch`` describing match status, matched format, upgrade requirement, and
        affected section on drift.
    """
    current = MigrationChecksums.from_content(content, suffix=suffix, dialect=dialect)
    if not recorded_checksum or not recorded_checksum.isascii():
        return ChecksumMatch(False, "mismatch", False, "unknown", current)

    recorded_up = recorded_checksum.lower().encode("ascii")
    has_recorded_down = bool(recorded_down_checksum)
    recorded_down: bytes | None = None
    if recorded_down_checksum and recorded_down_checksum.isascii():
        recorded_down = recorded_down_checksum.lower().encode("ascii")

    up_matches = hmac.compare_digest(current.up.encode("ascii"), recorded_up)
    if up_matches:
        if not has_recorded_down and current.down is None:
            return ChecksumMatch(True, "content", False, None, current)
        if (
            recorded_down is not None
            and current.down is not None
            and hmac.compare_digest(current.down.encode("ascii"), recorded_down)
        ):
            return ChecksumMatch(True, "content", False, None, current)
        return ChecksumMatch(False, "mismatch", False, "downgrade", current)

    if has_recorded_down:
        down_matches = (
            recorded_down is not None
            and current.down is not None
            and hmac.compare_digest(current.down.encode("ascii"), recorded_down)
        )
        drift: DriftSection = "upgrade" if down_matches else "both"
        return ChecksumMatch(False, "mismatch", False, drift, current)

    legacy_format = _match_historical_checksum(content, recorded_checksum, previous_version=previous_version)
    if legacy_format is not None:
        return ChecksumMatch(True, legacy_format, True, None, current)

    return ChecksumMatch(False, "mismatch", False, "unknown", current)


def _detect_own_version(markers: list[re.Match[str]]) -> str | None:
    """Return the migration version declared by the first own-version ``-- name:`` marker."""
    for marker in markers:
        own_match = _OWN_MIGRATE_HEADER_PATTERN.match(marker.group(0))
        if own_match is not None:
            return own_match.group("version")
    return None


def _canonicalize_sql_fragment(fragment: str, *, dialect: str | None) -> str:
    """Canonicalize one SQL section using the dialect-aware statement splitter lexer."""
    if not fragment or not fragment.strip():
        return ""
    resolved_dialect = None if dialect is None or dialect.lower() in _GENERIC_DIALECTS else dialect
    tokens = tokenize_sql_script(fragment, dialect=resolved_dialect)
    if _HAS_LIBRT_STRINGS:
        return _canonicalize_sql_tokens_writer(tokens)
    return _canonicalize_sql_tokens_list(tokens)


def _canonicalize_sql_tokens_writer(tokens: "list[Token]") -> str:
    """Assemble canonical SQL output using ``librt.strings.StringWriter``."""
    writer = StringWriter()
    has_output = False
    in_statement = False
    pending_space = False
    suppress_next_space = False

    for token in tokens:
        tok_type = token.type
        val = token.value
        if tok_type == TokenType.WHITESPACE:
            pending_space = True
            continue
        if tok_type == TokenType.COMMENT_LINE:
            kept_line = _normalize_kept_line_comment(val)
            if kept_line is None:
                pending_space = True
                continue
            if not in_statement:
                if has_output:
                    writer.write("; ")
                has_output = True
                in_statement = True
            elif not suppress_next_space:
                writer.write(" ")
            writer.write(kept_line)
            pending_space = True
            suppress_next_space = False
            continue
        if tok_type == TokenType.COMMENT_BLOCK:
            kept_block = _normalize_kept_block_comment(val)
            if kept_block is None:
                pending_space = True
                continue
            if not in_statement:
                if has_output:
                    writer.write("; ")
                has_output = True
                in_statement = True
            elif pending_space and not suppress_next_space:
                writer.write(" ")
            writer.write(kept_block)
            pending_space = False
            suppress_next_space = False
            continue
        if tok_type == TokenType.TERMINATOR:
            in_statement = False
            pending_space = False
            suppress_next_space = False
            continue
        if tok_type == TokenType.BATCH_SEPARATOR:
            stripped_sep = val.strip()
            if stripped_sep:
                if has_output:
                    writer.write("; ")
                writer.write(stripped_sep)
                has_output = True
                in_statement = False
            pending_space = False
            suppress_next_space = False
            continue
        if tok_type not in _QUOTED_TOKEN_TYPES and val in _PUNCTUATION_NO_SPACE:
            if not in_statement:
                if has_output:
                    writer.write("; ")
                has_output = True
                in_statement = True
            writer.write(val)
            pending_space = False
            suppress_next_space = True
            continue

        if not in_statement:
            if has_output:
                writer.write("; ")
            has_output = True
            in_statement = True
        elif pending_space and not suppress_next_space:
            writer.write(" ")
        writer.write(val)
        pending_space = False
        suppress_next_space = False

    return writer.getvalue()


def _canonicalize_sql_tokens_list(tokens: "list[Token]") -> str:
    """Assemble canonical SQL output using ``list[str]`` fallback."""
    chunks: list[str] = []
    has_output = False
    in_statement = False
    pending_space = False
    suppress_next_space = False

    for token in tokens:
        tok_type = token.type
        val = token.value
        if tok_type == TokenType.WHITESPACE:
            pending_space = True
            continue
        if tok_type == TokenType.COMMENT_LINE:
            kept_line = _normalize_kept_line_comment(val)
            if kept_line is None:
                pending_space = True
                continue
            if not in_statement:
                if has_output:
                    chunks.append("; ")
                has_output = True
                in_statement = True
            elif not suppress_next_space:
                chunks.append(" ")
            chunks.append(kept_line)
            pending_space = True
            suppress_next_space = False
            continue
        if tok_type == TokenType.COMMENT_BLOCK:
            kept_block = _normalize_kept_block_comment(val)
            if kept_block is None:
                pending_space = True
                continue
            if not in_statement:
                if has_output:
                    chunks.append("; ")
                has_output = True
                in_statement = True
            elif pending_space and not suppress_next_space:
                chunks.append(" ")
            chunks.append(kept_block)
            pending_space = False
            suppress_next_space = False
            continue
        if tok_type == TokenType.TERMINATOR:
            in_statement = False
            pending_space = False
            suppress_next_space = False
            continue
        if tok_type == TokenType.BATCH_SEPARATOR:
            stripped_sep = val.strip()
            if stripped_sep:
                if has_output:
                    chunks.append("; ")
                chunks.append(stripped_sep)
                has_output = True
                in_statement = False
            pending_space = False
            suppress_next_space = False
            continue
        if tok_type not in _QUOTED_TOKEN_TYPES and val in _PUNCTUATION_NO_SPACE:
            if not in_statement:
                if has_output:
                    chunks.append("; ")
                has_output = True
                in_statement = True
            chunks.append(val)
            pending_space = False
            suppress_next_space = True
            continue

        if not in_statement:
            if has_output:
                chunks.append("; ")
            has_output = True
            in_statement = True
        elif pending_space and not suppress_next_space:
            chunks.append(" ")
        chunks.append(val)
        pending_space = False
        suppress_next_space = False

    return "".join(chunks)


def _assemble_python_sections_writer(
    raw_lines: list[str],
    docstring_lines: set[int],
    down_lines: set[int],
    replaces_directive: str | None,
    comment_spans: dict[int, list[tuple[int, int]]],
) -> tuple[str, str | None]:
    """Assemble canonical Python migration sections using ``librt.strings.StringWriter``."""
    up_writer = StringWriter()
    down_writer = StringWriter()
    has_up = False
    has_down = False
    if replaces_directive is not None:
        up_writer.write(replaces_directive)
        has_up = True

    for lineno, raw_line in enumerate(raw_lines, start=1):
        if lineno in docstring_lines:
            continue
        cleaned = raw_line
        if comment_spans:
            spans = comment_spans.get(lineno)
            if spans:
                for start_col, end_col in reversed(spans):
                    cleaned = cleaned[:start_col] + cleaned[end_col:]
        cleaned = cleaned.rstrip()
        if not cleaned:
            continue
        if lineno in down_lines:
            if has_down:
                down_writer.write("\n")
            down_writer.write(cleaned)
            has_down = True
        else:
            if has_up:
                up_writer.write("\n")
            up_writer.write(cleaned)
            has_up = True

    return up_writer.getvalue(), down_writer.getvalue() if has_down else None


def _assemble_python_sections_list(
    raw_lines: list[str],
    docstring_lines: set[int],
    down_lines: set[int],
    replaces_directive: str | None,
    comment_spans: dict[int, list[tuple[int, int]]],
) -> tuple[str, str | None]:
    """Assemble canonical Python migration sections using ``list[str]`` fallback."""
    up_lines: list[str] = []
    if replaces_directive is not None:
        up_lines.append(replaces_directive)
    down_out: list[str] = []

    for lineno, raw_line in enumerate(raw_lines, start=1):
        if lineno in docstring_lines:
            continue
        cleaned = raw_line
        if comment_spans:
            spans = comment_spans.get(lineno)
            if spans:
                for start_col, end_col in reversed(spans):
                    cleaned = cleaned[:start_col] + cleaned[end_col:]
        cleaned = cleaned.rstrip()
        if not cleaned:
            continue
        if lineno in down_lines:
            down_out.append(cleaned)
        else:
            up_lines.append(cleaned)

    return "\n".join(up_lines), "\n".join(down_out) if down_out else None


def _normalize_kept_line_comment(value: str) -> str | None:
    """Return normalized line directive text when kept, or ``None`` for plain comments."""
    stripped = value.strip()
    if stripped == "-- name:up":
        return "-- name:up"
    if _KEEP_LINE_DIRECTIVE_PATTERN.match(stripped) is None:
        return None
    return " ".join(stripped.split())


def _normalize_kept_block_comment(value: str) -> str | None:
    """Return kept block comment text for directives, hints, and MySQL executable comments."""
    if value.startswith(("/*!", "/*+")):
        return value
    if SLOT_MARKER_PATTERN.fullmatch(value) is not None or INCLUDE_MARKER_PATTERN.fullmatch(value) is not None:
        return " ".join(value.split())
    return None


def _collect_docstring_lines(tree: ast.Module, raw_lines: list[str]) -> set[int]:
    """Collect 1-indexed line numbers covered exclusively by module, class, and function docstrings."""
    lines: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and node.body:
            first = node.body[0]
            if (
                isinstance(first, ast.Expr)
                and isinstance(first.value, ast.Constant)
                and isinstance(first.value.value, str)
            ):
                start_line = first.lineno
                end_line = first.end_lineno if first.end_lineno is not None else start_line
                if not isinstance(node, ast.Module) and start_line <= node.lineno:
                    continue
                if len(node.body) > 1 and node.body[1].lineno <= end_line:
                    continue
                first_line_bytes = raw_lines[start_line - 1].encode("utf-8")
                if first_line_bytes[: first.col_offset].strip():
                    continue
                if first.end_col_offset is not None:
                    trailing = raw_lines[end_line - 1].encode("utf-8")[first.end_col_offset :].strip()
                    if trailing and not trailing.startswith(b"#"):
                        continue
                lines.update(range(start_line, end_line + 1))
    return lines


def _collect_down_function_lines(tree: ast.Module) -> set[int]:
    """Collect 1-indexed line numbers for top-level ``down`` or ``migrate_down`` functions."""
    lines: set[int] = set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in _DOWN_FUNCTION_NAMES:
            start_line = node.lineno
            if node.decorator_list:
                start_line = min(start_line, *(dec.lineno for dec in node.decorator_list))
            end_line = node.end_lineno if node.end_lineno is not None else node.lineno
            lines.update(range(start_line, end_line + 1))
    return lines


def _extract_python_docstring_replaces(tree: ast.Module) -> str | None:
    """Return normalized ``Squashed from:`` directive from a Python module docstring when present."""
    for node in tree.body:
        if isinstance(node, ast.Assign):
            targets: list[ast.expr] = list(node.targets)
        elif isinstance(node, ast.AnnAssign):
            targets = [node.target]
        else:
            continue
        if any(isinstance(t, ast.Name) and t.id == "__replaces__" for t in targets):
            return None
    docstring = ast.get_docstring(tree)
    if docstring is None:
        return None
    for raw_line in docstring.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        stripped = raw_line.strip()
        if stripped.lower().startswith("squashed from:"):
            return " ".join(stripped.split())
    return None


def _checksum_substitution(strip_names: bool, *, strip_version: bool = True) -> Callable[[re.Match[str]], str]:
    """Build a header substitution bound to the first own-version name header."""
    own_version: list[str] = []

    def substitute(match: re.Match[str]) -> str:
        if match.group("name") is None:
            return "" if strip_version else match.group(0)
        version = match.group("version")
        if not own_version:
            own_version.append(version)
        if version != own_version[0]:
            return match.group(0)
        if strip_names:
            return ""
        return f"-- name:{match.group('direction').lower()}"

    return substitute


def _restore_header_version(content: str, version: str) -> str:
    """Restore own-version ``-- name:`` and ``Version:`` headers to a previous version string."""
    own_version: list[str] = []

    def substitute(match: re.Match[str]) -> str:
        trailing = match.group("trailing")
        if match.group("name") is not None:
            current_version = match.group("version")
            if not own_version:
                own_version.append(current_version)
            if current_version != own_version[0]:
                return match.group(0)
            return f"{match.group('name_prefix')}{version}-{match.group('direction')}{trailing}"
        if match.group("sql_version") is not None:
            if not match.group("sql_version_value"):
                return match.group(0)
            return f"{match.group('sql_version')}{version}{trailing}"
        return f"{match.group('py_version')}{version}{trailing}"

    return _CHECKSUM_HEADER_PATTERN.sub(substitute, content)


def _canonicalize_marker_content(content: str) -> str:
    """Compute the pre-content-only full-file marker canonicalization."""
    return _CHECKSUM_HEADER_PATTERN.sub(_checksum_substitution(False), content)


def _canonicalize_md5_with_version_header(content: str) -> str:
    """Strip own-version name headers while retaining ``Version:`` lines for pre-v0.67 MD5 matching."""
    return _CHECKSUM_HEADER_PATTERN.sub(_checksum_substitution(True, strip_version=False), content)


def _matches_md5_checksum(content: str, recorded: bytes, *, previous_version: str | None = None) -> bool:
    """Check historical MD5 digest forms that retained ``Version:`` headers or raw content."""
    candidates = [_canonicalize_md5_with_version_header(content), content]
    if previous_version:
        restored = _restore_header_version(content, previous_version)
        if restored != content:
            candidates.append(_canonicalize_md5_with_version_header(restored))
            candidates.append(restored)
    return any(
        hmac.compare_digest(
            hashlib.md5(candidate.encode("utf-8"), usedforsecurity=False).hexdigest().encode("ascii"), recorded
        )
        for candidate in candidates
    )


def _match_historical_checksum(
    content: str, recorded_checksum: str, *, previous_version: str | None = None
) -> Literal["marker", "legacy"] | None:
    """Match pre-content-only SHA-256 and MD5 digest formats."""
    recorded = recorded_checksum.lower().encode("ascii")
    use_md5 = len(recorded_checksum) == _MD5_HEX_LENGTH and all(
        ch in "0123456789abcdefABCDEF" for ch in recorded_checksum
    )
    marker_bytes = _canonicalize_marker_content(content).encode("utf-8")
    legacy_bytes = _CHECKSUM_HEADER_PATTERN.sub(_checksum_substitution(True), content).encode("utf-8")
    if use_md5:
        marker_digest = hashlib.md5(marker_bytes, usedforsecurity=False).hexdigest()
        legacy_digest = hashlib.md5(legacy_bytes, usedforsecurity=False).hexdigest()
    else:
        marker_digest = hashlib.sha256(marker_bytes).hexdigest()
        legacy_digest = hashlib.sha256(legacy_bytes).hexdigest()
    if hmac.compare_digest(marker_digest.encode("ascii"), recorded):
        return "marker"
    if hmac.compare_digest(legacy_digest.encode("ascii"), recorded):
        return "legacy"
    if use_md5 and _matches_md5_checksum(content, recorded, previous_version=previous_version):
        return "legacy"
    return None
